package failovertest

import (
	"net"
	"sync"
	"testing"
	"time"
)

type reachability int

const (
	refusing reachability = iota
	forwarding
	silent
)

type gateway struct {
	listener net.Listener

	mu       sync.Mutex
	state    reachability
	backend  string
	hostGone chan struct{}
}

func openGateway(t *testing.T) *gateway {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	g := &gateway{listener: listener, hostGone: make(chan struct{})}
	t.Cleanup(func() {
		listener.Close()
		g.refuse()
	})
	go g.serve()
	return g
}

func (g *gateway) address() string { return g.listener.Addr().String() }

func (g *gateway) forwardTo(backend string) {
	g.become(forwarding, backend)
}

func (g *gateway) refuse() {
	g.become(refusing, "")
}

func (g *gateway) become(state reachability, backend string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.state, g.backend = state, backend
	close(g.hostGone)
	g.hostGone = make(chan struct{})
}

func (g *gateway) fallSilent() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.state = silent
}

func (g *gateway) isSilent() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.state == silent
}

func (g *gateway) serve() {
	for {
		client, err := g.listener.Accept()
		if err != nil {
			return
		}
		g.mu.Lock()
		state, backend, hostGone := g.state, g.backend, g.hostGone
		g.mu.Unlock()
		go g.handle(client, state, backend, hostGone)
	}
}

func reset(conn net.Conn) {
	if tcp, ok := conn.(*net.TCPConn); ok {
		tcp.SetLinger(0)
	}
	conn.Close()
}

func (g *gateway) handle(client net.Conn, state reachability, backend string, hostGone <-chan struct{}) {
	defer reset(client)
	if state == refusing {
		return
	}
	if state == silent {
		<-hostGone
		return
	}
	server, err := net.DialTimeout("tcp", backend, 5*time.Second)
	if err != nil {
		return
	}
	defer server.Close()
	ended := make(chan struct{}, 2)
	go func() { g.copy(server, client); ended <- struct{}{} }()
	go func() { g.copy(client, server); ended <- struct{}{} }()
	select {
	case <-ended:
		if g.isSilent() {
			<-hostGone
		}
	case <-hostGone:
	}
}

func (g *gateway) copy(to, from net.Conn) {
	buffer := make([]byte, 32*1024)
	for {
		n, err := from.Read(buffer)
		if g.isSilent() {
			return
		}
		if n > 0 {
			if _, err := to.Write(buffer[:n]); err != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}
