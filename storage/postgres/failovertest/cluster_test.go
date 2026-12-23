package failovertest

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net/url"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/edmlovers/camille/storage/postgres"
)

const (
	postgresImage  = "postgres:17"
	containerLabel = "camille-failover"
	dataDirectory  = "/var/lib/postgresql/data"
	nodeDeadline   = 90 * time.Second

	synchronousStandbys = `FIRST 1 (camille_a, camille_b)`
	noStandbys          = ``
)

type node struct {
	name       string
	container  string
	volume     string
	generation int
	published  string
	gateway    *gateway
}

type cluster struct {
	t        *testing.T
	run      string
	clients  string
	replicas string
	standbys string
	primary  *node
	standby  *node
	nodes    []*node
}

func docker(args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), nodeDeadline)
	defer cancel()
	output, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("docker %s: %w: %s", strings.Join(args, " "), err, output)
	}
	return strings.TrimSpace(string(output)), nil
}

func (c *cluster) docker(args ...string) string {
	c.t.Helper()
	output, err := docker(args...)
	if err != nil {
		c.t.Fatal(err)
	}
	return output
}

func startCluster(t *testing.T, standbys string) *cluster {
	t.Helper()
	run := containerLabel + "-" + strings.ToLower(rand.Text()[:10])
	c := &cluster{t: t, run: run, clients: run + "-clients", replicas: run + "-replication", standbys: standbys}
	t.Cleanup(c.remove)
	for _, network := range []string{c.clients, c.replicas} {
		c.docker("network", "create", "--label", containerLabel+"="+run, network)
	}
	for _, name := range []string{"camille_a", "camille_b"} {
		c.nodes = append(c.nodes, &node{name: name, gateway: openGateway(t)})
	}
	c.primary, c.standby = c.nodes[0], c.nodes[1]
	c.initializePrimary()
	c.rebuildStandbyAfter(func() {})
	return c
}

func (c *cluster) remove() {
	filter := "label=" + containerLabel + "=" + c.run
	for _, kind := range []struct{ list, remove []string }{
		{[]string{"ps", "-aq"}, []string{"rm", "-f", "-v"}},
		{[]string{"volume", "ls", "-q"}, []string{"volume", "rm", "-f"}},
		{[]string{"network", "ls", "-q"}, []string{"network", "rm"}},
	} {
		found, err := docker(append(kind.list, "--filter", filter)...)
		if err == nil && found != "" {
			_, err = docker(append(kind.remove, strings.Fields(found)...)...)
		}
		if err != nil {
			c.t.Errorf("clean up: %v", err)
		}
	}
}

func (c *cluster) prepareStorage(n *node) {
	c.t.Helper()
	n.generation++
	n.container = fmt.Sprintf("%s-%s-%d", c.run, n.name, n.generation)
	n.volume = n.container
	c.docker("volume", "create", "--label", containerLabel+"="+c.run, n.volume)
}

func (c *cluster) launch(n *node) {
	c.t.Helper()
	c.docker("run", "--detach", "--name", n.container, "--label", containerLabel+"="+c.run,
		"--network", c.clients, "--publish", "127.0.0.1::5432", "--shm-size", "256m",
		"--volume", n.volume+":"+dataDirectory,
		"--env", "POSTGRES_USER=camille", "--env", "POSTGRES_PASSWORD=camille", "--env", "POSTGRES_DB=camille",
		postgresImage,
		"-c", "cluster_name="+n.name,
		"-c", "wal_level=replica",
		"-c", "fsync=on",
		"-c", "synchronous_commit=on",
		"-c", "wal_keep_size=512MB",
		"-c", "wal_retrieve_retry_interval=500ms",
		"-c", "max_connections=200")
	c.docker("network", "connect", "--alias", n.name, c.replicas, n.container)
	c.awaitReady(n)
}

func (c *cluster) await(what string, reached func() (bool, error)) {
	c.t.Helper()
	deadline := time.Now().Add(nodeDeadline)
	for {
		ok, err := reached()
		if ok {
			return
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("timed out waiting for %s: %v", what, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (c *cluster) awaitReady(n *node) {
	c.t.Helper()
	c.await(n.name+" to accept connections", func() (bool, error) {
		_, err := docker("exec", n.container, "pg_isready", "-h", "127.0.0.1", "-U", "camille", "-d", "camille")
		return err == nil, err
	})
	n.published = c.docker("port", n.container, "5432/tcp")
	n.gateway.forwardTo(n.published)
}

func (c *cluster) sql(n *node, statement string) string {
	c.t.Helper()
	return c.docker("exec", n.container, "psql", "-U", "camille", "-d", "camille", "-v", "ON_ERROR_STOP=1", "-qAtc", statement)
}

func (c *cluster) initializePrimary() {
	c.t.Helper()
	c.prepareStorage(c.primary)
	c.launch(c.primary)
	c.docker("exec", c.primary.container, "bash", "-c", "echo 'host replication camille all trust' >> "+dataDirectory+"/pg_hba.conf")
	store, err := postgres.Open(context.Background(), c.directDSN(c.primary))
	if err != nil {
		c.t.Fatal(err)
	}
	defer store.Close()
	if err := store.Migrate(context.Background()); err != nil {
		c.t.Fatal(err)
	}
	c.sql(c.primary, "ALTER SYSTEM SET synchronous_standby_names = '"+c.standbys+"'")
	c.sql(c.primary, "SELECT pg_reload_conf()")
	c.await("the synchronous standby list", func() (bool, error) {
		return c.sql(c.primary, "SHOW synchronous_standby_names") == c.standbys, nil
	})
}

func (c *cluster) rebuildStandbyAfter(beforeItStreams func()) {
	c.t.Helper()
	n := c.standby
	if n.volume != "" {
		c.docker("volume", "rm", n.volume)
	}
	c.prepareStorage(n)
	c.docker("run", "--rm", "--label", containerLabel+"="+c.run, "--network", c.replicas,
		"--volume", n.volume+":"+dataDirectory, postgresImage, "bash", "-ec", fmt.Sprintf(`
			pg_basebackup --dbname "host=%s user=camille application_name=camille_rebuild" --pgdata %s --wal-method stream --checkpoint fast
			echo "primary_conninfo = 'host=%s user=camille application_name=%s connect_timeout=2'" >> %s/postgresql.auto.conf
			touch %s/standby.signal
			chown -R postgres:postgres %s
			chmod 700 %s`,
			c.primary.name, dataDirectory, c.primary.name, n.name, dataDirectory, dataDirectory, dataDirectory, dataDirectory))
	beforeItStreams()
	c.launch(n)
	c.awaitStreaming()
}

func (c *cluster) awaitStreaming() {
	c.t.Helper()
	wanted := "sync"
	if c.standbys == noStandbys {
		wanted = "async"
	}
	c.await(c.standby.name+" to stream", func() (bool, error) {
		state := c.sql(c.primary, "SELECT state || ' ' || sync_state FROM pg_stat_replication WHERE application_name = '"+c.standby.name+"'")
		return state == "streaming "+wanted, errors.New("replication state: " + state)
	})
}

func (c *cluster) isRunning(n *node) bool {
	c.t.Helper()
	return c.docker("inspect", "--format", "{{.State.Running}}", n.container) == "true"
}

func (c *cluster) kill(n *node) {
	c.t.Helper()
	c.docker("kill", "--signal", "KILL", n.container)
	c.await(n.name+" to die", func() (bool, error) { return !c.isRunning(n), nil })
}

func (c *cluster) killPrimary(hostLost bool) {
	c.t.Helper()
	if hostLost {
		c.primary.gateway.fallSilent()
	}
	c.kill(c.primary)
	if !hostLost {
		c.primary.gateway.refuse()
	}
}

func (c *cluster) fence(n *node) {
	c.t.Helper()
	if c.isRunning(n) {
		c.t.Fatalf("refusing to fail over while the old primary %s is running", n.name)
	}
	c.docker("rm", n.container)
}

func (c *cluster) promoteStandby() {
	c.t.Helper()
	if promoted := c.sql(c.standby, "SELECT pg_promote(true, 60)"); promoted != "t" {
		c.t.Fatalf("promotion of %s returned %q", c.standby.name, promoted)
	}
	c.primary, c.standby = c.standby, c.primary
	if names := c.sql(c.primary, "SHOW synchronous_standby_names"); names != c.standbys {
		c.t.Fatalf("the new primary waits for %q, want %q", names, c.standbys)
	}
}

func (c *cluster) cutReplication() {
	c.t.Helper()
	c.docker("network", "disconnect", c.replicas, c.standby.container)
}

func (c *cluster) killStandby() {
	c.t.Helper()
	c.kill(c.standby)
	c.standby.gateway.refuse()
}

func (c *cluster) restartStandby() {
	c.t.Helper()
	c.docker("start", c.standby.container)
	c.awaitReady(c.standby)
	c.awaitStreaming()
}

func (c *cluster) dsn(addresses string, parameters map[string]string) string {
	query := url.Values{"sslmode": {"disable"}}
	for name, value := range parameters {
		query.Set(name, value)
	}
	return "postgres://camille:camille@" + addresses + "/camille?" + query.Encode()
}

func (c *cluster) highAvailabilityDSN(maxConns int) string {
	return c.dsn(c.nodes[0].gateway.address()+","+c.nodes[1].gateway.address(), map[string]string{
		"target_session_attrs":                "read-write",
		"connect_timeout":                     "2",
		"pool_max_conns":                      fmt.Sprint(maxConns),
		"pool_ping_timeout":                   "1s",
		"idle_in_transaction_session_timeout": "10s",
		"tcp_keepalives_idle":                 "10",
		"tcp_keepalives_interval":             "5",
		"tcp_keepalives_count":                "3",
	})
}

func (c *cluster) directDSN(n *node) string {
	return c.dsn(n.published, map[string]string{"connect_timeout": "5"})
}

func (c *cluster) connect(n *node) *pgx.Conn {
	c.t.Helper()
	conn, err := pgx.Connect(context.Background(), c.directDSN(n))
	if err != nil {
		c.t.Fatalf("connect to %s: %v", n.name, err)
	}
	return conn
}
