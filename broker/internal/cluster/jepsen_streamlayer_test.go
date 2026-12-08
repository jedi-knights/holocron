package cluster

import (
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/raft"

	"github.com/jedi-knights/holocron/broker/internal/storage"
	"github.com/jedi-knights/holocron/broker/internal/topic"
)

// Controllable StreamLayer for majority-partition nemesis. Unlike the
// nodeProxy (which only intercepts inbound connections and leaves
// outbound raft dials untouched), this StreamLayer is spliced into
// raft itself — Accept and Dial both run through it, so blocking a
// node fully isolates it in both directions. Needed because 2-of-3
// partition scenarios require true bidirectional isolation; the
// asymmetric proxy lets isolated nodes chain communications through
// unblocked peers via their own outbound dials.

var errLayerBlocked = errors.New("jepsen: stream layer blocked")

// controlStreamLayer wraps a TCP net.Listener and dialer with a
// bidirectional block switch. When blocked, Accept drops every new
// peer connection and Dial fails immediately — both directions
// severed.
type controlStreamLayer struct {
	listener  net.Listener
	advertise net.Addr

	blocked atomic.Bool

	mu    sync.Mutex
	conns map[net.Conn]struct{}
}

func newControlStreamLayer(t *testing.T) *controlStreamLayer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("stream layer listen: %v", err)
	}
	return &controlStreamLayer{
		listener:  ln,
		advertise: ln.Addr(),
		conns:     make(map[net.Conn]struct{}),
	}
}

func (s *controlStreamLayer) Addr() net.Addr { return s.advertise }

func (s *controlStreamLayer) Accept() (net.Conn, error) {
	for {
		c, err := s.listener.Accept()
		if err != nil {
			return nil, err
		}
		if s.blocked.Load() {
			_ = c.Close()
			continue
		}
		s.track(c)
		return c, nil
	}
}

func (s *controlStreamLayer) Dial(address raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	if s.blocked.Load() {
		return nil, errLayerBlocked
	}
	d := net.Dialer{Timeout: timeout}
	c, err := d.Dial("tcp", string(address))
	if err != nil {
		return nil, err
	}
	s.track(c)
	return c, nil
}

func (s *controlStreamLayer) Close() error {
	s.mu.Lock()
	for c := range s.conns {
		_ = c.Close()
	}
	s.conns = map[net.Conn]struct{}{}
	s.mu.Unlock()
	return s.listener.Close()
}

func (s *controlStreamLayer) track(c net.Conn) {
	s.mu.Lock()
	s.conns[c] = struct{}{}
	s.mu.Unlock()
}

// Block drops every connection open on this layer and causes Accept
// and Dial to refuse until Unblock. Bidirectional — the node this
// layer belongs to can neither send to nor receive from any peer.
func (s *controlStreamLayer) Block() {
	s.blocked.Store(true)
	s.mu.Lock()
	for c := range s.conns {
		_ = c.Close()
	}
	s.conns = map[net.Conn]struct{}{}
	s.mu.Unlock()
}

func (s *controlStreamLayer) Unblock() { s.blocked.Store(false) }

// startClusterWithStreamLayers boots n nodes, each with its own
// controlStreamLayer injected via Config.StreamLayer. Peers advertise
// the stream-layer addresses so dials route through the layer. Parallel
// slices — nodes[i] has layers[i].
func startClusterWithStreamLayers(t *testing.T, n int) ([]*node, []*controlStreamLayer) {
	t.Helper()
	layers := make([]*controlStreamLayer, n)
	for i := range n {
		layers[i] = newControlStreamLayer(t)
	}
	peers := make([]Peer, n)
	for i := range n {
		peers[i] = Peer{ID: fmt.Sprintf("n%d", i+1), Addr: layers[i].Addr().String()}
	}
	nodes := make([]*node, n)
	for i := range n {
		dir := filepath.Join(t.TempDir(), fmt.Sprintf("n%d", i+1))
		store := storage.NewMemoryStore()
		registry := topic.NewRegistry()
		fsm := NewFSM(store, registry)
		cl, err := New(Config{
			NodeID:        peers[i].ID,
			BindAddr:      layers[i].Addr().String(),
			AdvertiseAddr: layers[i].Addr().String(),
			DataDir:       dir,
			Peers:         peers,
			Bootstrap:     i == 0,
			StreamLayer:   layers[i],
		}, fsm)
		if err != nil {
			t.Fatalf("new cluster node %s: %v", peers[i].ID, err)
		}
		nodes[i] = &node{
			id:      peers[i].ID,
			dir:     dir,
			store:   store,
			regsity: registry,
			cluster: cl,
		}
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			_ = n.cluster.Close()
		}
		for _, l := range layers {
			_ = l.Close()
		}
	})
	return nodes, layers
}
