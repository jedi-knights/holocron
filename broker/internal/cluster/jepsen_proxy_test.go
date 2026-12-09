package cluster

import (
	"fmt"
	"io"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jedi-knights/holocron/broker/internal/nettest"
	"github.com/jedi-knights/holocron/broker/internal/storage"
	"github.com/jedi-knights/holocron/broker/internal/topic"
)

// Proxy-backed cluster harness for network-partition nemeses. Each
// cluster node is dialed via a per-node TCP proxy; a test can Block()
// a proxy to drop all traffic to that node (both new connections and
// existing forwarded pairs) and Unblock() to heal. Because
// hashicorp/raft's NetworkTransport has no reversible disconnect
// primitive, the proxy is the smallest portable way to simulate a
// partition without touching production code.
//
// The isolation is asymmetric: peers can't reach the partitioned
// node, but the node can still dial out. For Raft this is sufficient
// — append-entries responses can't return through the blocked proxy,
// so from the leader's perspective the partitioned peer is
// unreachable, and the partitioned peer never sees commits.

// nodeProxy is a TCP forwarder between a listening socket peers dial
// and the real raft bind address. Blocked proxies drop new inbound
// connections and terminate any in-flight forwarded pair.
type nodeProxy struct {
	listener net.Listener
	target   string

	blocked atomic.Bool
	mu      sync.Mutex
	conns   map[net.Conn]struct{}
	done    chan struct{}
}

func newNodeProxy(t *testing.T, target string) *nodeProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("proxy listen: %v", err)
	}
	p := &nodeProxy{
		listener: ln,
		target:   target,
		conns:    make(map[net.Conn]struct{}),
		done:     make(chan struct{}),
	}
	go p.acceptLoop()
	return p
}

func (p *nodeProxy) addr() string { return p.listener.Addr().String() }

func (p *nodeProxy) acceptLoop() {
	for {
		in, err := p.listener.Accept()
		if err != nil {
			select {
			case <-p.done:
				return
			default:
				continue
			}
		}
		if p.blocked.Load() {
			_ = in.Close()
			continue
		}
		go p.forward(in)
	}
}

func (p *nodeProxy) forward(in net.Conn) {
	out, err := net.Dial("tcp", p.target)
	if err != nil {
		_ = in.Close()
		return
	}
	p.mu.Lock()
	p.conns[in] = struct{}{}
	p.conns[out] = struct{}{}
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		delete(p.conns, in)
		delete(p.conns, out)
		p.mu.Unlock()
		_ = in.Close()
		_ = out.Close()
	}()
	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(in, out); done <- struct{}{} }()
	go func() { _, _ = io.Copy(out, in); done <- struct{}{} }()
	<-done
}

// Block drops every forwarded connection open on this proxy and causes
// every future accept to immediately close. Idempotent.
func (p *nodeProxy) Block() {
	p.blocked.Store(true)
	p.mu.Lock()
	for c := range p.conns {
		_ = c.Close()
	}
	p.mu.Unlock()
}

// Unblock resumes forwarding. New peer dials succeed; connections
// closed during the Block window must be re-established by the raft
// transport (hashicorp/raft reopens on next heartbeat).
func (p *nodeProxy) Unblock() {
	p.blocked.Store(false)
}

// Close terminates the proxy listener and any in-flight connections.
// Registered on t.Cleanup by startClusterWithProxies.
func (p *nodeProxy) Close() {
	select {
	case <-p.done:
		return
	default:
		close(p.done)
	}
	_ = p.listener.Close()
	p.mu.Lock()
	for c := range p.conns {
		_ = c.Close()
	}
	p.mu.Unlock()
}

// startClusterWithProxies is startCluster + a nodeProxy in front of
// every node. The cluster peers advertise and dial proxy addresses;
// the real raft listeners bind elsewhere. Pair returned in parallel
// slices — nodes[i] is proxied by proxies[i].
func startClusterWithProxies(t *testing.T, n int) ([]*node, []*nodeProxy) {
	t.Helper()
	var nodes []*node
	var proxies []*nodeProxy
	nettest.WithFreshPorts(t, n, func(raftAddrs []string) error {
		proxies = make([]*nodeProxy, n)
		for i := range n {
			proxies[i] = newNodeProxy(t, raftAddrs[i])
		}
		peers := make([]Peer, n)
		for i := range n {
			peers[i] = Peer{ID: fmt.Sprintf("n%d", i+1), Addr: proxies[i].addr()}
		}
		nodes = make([]*node, 0, n)
		for i := range n {
			dir := filepath.Join(t.TempDir(), fmt.Sprintf("n%d", i+1))
			store := storage.NewMemoryStore()
			registry := topic.NewRegistry()
			fsm := NewFSM(store, registry)
			cl, err := New(Config{
				NodeID:        peers[i].ID,
				BindAddr:      raftAddrs[i],
				AdvertiseAddr: proxies[i].addr(),
				DataDir:       dir,
				Peers:         peers,
				Bootstrap:     i == 0,
			}, fsm)
			if err != nil {
				// Leave nothing running: this may be retried. The
				// proxies go too — they front the addresses we are
				// about to stop using.
				for _, built := range nodes {
					_ = built.cluster.Close()
				}
				for _, p := range proxies {
					p.Close()
				}
				nodes, proxies = nil, nil
				return err
			}
			nodes = append(nodes, &node{
				id:      peers[i].ID,
				dir:     dir,
				store:   store,
				regsity: registry,
				cluster: cl,
			})
		}
		return nil
	})
	t.Cleanup(func() {
		for _, n := range nodes {
			_ = n.cluster.Close()
		}
		for _, p := range proxies {
			p.Close()
		}
	})
	return nodes, proxies
}
