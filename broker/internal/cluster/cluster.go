package cluster

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"

	"github.com/jedi-knights/holocron/broker/internal/auth"
)

// Defaults tuned for educational visibility.
const (
	defaultApplyTimeout = 5 * time.Second
	defaultRaftTimeout  = 10 * time.Second

	// defaultHeartbeatTimeout raises hashicorp/raft's 1 s default.
	// The vs-cluster bench (see #236) hit "leadership lost while
	// committing log" under sustained apply load on APFS at 1 s;
	// 2 s matches what nats-server, Consul, and Vault use on their
	// production profiles. Tighten only on NVMe or RAM-backed
	// storage where per-record apply doesn't stall the heartbeat
	// goroutine.
	defaultHeartbeatTimeout   = 2 * time.Second
	defaultElectionTimeout    = 2 * time.Second
	defaultLeaderLeaseTimeout = 1 * time.Second

	// defaultMaxAppendEntries raises hashicorp/raft's 64 default so
	// the leader can catch slow followers up in fewer AppendEntries
	// RPCs, shrinking the window in which a follower might start an
	// unnecessary election after a transient slow Apply.
	defaultMaxAppendEntries = 256

	// defaultLogStoreFsyncInterval is the cadence of the periodic
	// BoltStore.Sync goroutine. With NoSync=true on the log store,
	// a clean crash loses at most this much of acknowledged log
	// entries — Raft protocol then recovers them from the surviving
	// quorum peers, which is exactly what replication is for.
	defaultLogStoreFsyncInterval = 100 * time.Millisecond
)

// Peer identifies one node in a cluster.
type Peer struct {
	ID       string // unique within the cluster
	Addr     string // host:port for Raft RPC
	WireAddr string // host:port for the broker's wire protocol (optional, used for leader redirects)
}

// Config configures a Cluster.
type Config struct {
	NodeID        string // this node's ID (must match one of Peers when bootstrapping)
	BindAddr      string // address Raft listens on for inter-node RPC ("host:port" or ":port")
	AdvertiseAddr string // address peers should dial to reach this node (defaults to BindAddr)
	DataDir       string // directory for raft-boltdb files + snapshots
	Peers         []Peer // initial cluster membership
	Bootstrap     bool   // true on the first node only; false for joiners
	ApplyTimeout  time.Duration
	// TLSConfig, when non-nil, encrypts inter-node Raft traffic. The
	// same config is used for both the listener (server-side handshake)
	// and outbound dials (client-side handshake), so it must carry the
	// cert chain plus a RootCAs / GetCertificate setup that satisfies
	// both directions. Nil keeps the wire-compatible plaintext path.
	TLSConfig *tls.Config
	// Logger receives the audit-log line emitted at each Apply, naming
	// the requesting Principal (subject + account + source) and the
	// command size. Nil falls back to slog.Default(). Tests inject a
	// captured logger to assert audit content; production passes the
	// daemon's structured logger.
	Logger *slog.Logger
	// StreamLayer overrides the Raft inter-node transport. Non-nil
	// takes precedence over the default TCP transport and over
	// TLSConfig — if you set both, StreamLayer wins. Intended for
	// Jepsen-style fault-injection tests that need to intercept
	// Accept and Dial (e.g. simulating a true bidirectional network
	// partition); do not set in production.
	StreamLayer raft.StreamLayer

	// HeartbeatTimeout bounds how long a follower waits before
	// starting an election if no leader AppendEntries lands. Zero
	// uses the stage-5 default (2 s). Tighten only on storage where
	// per-record apply doesn't stall the heartbeat goroutine.
	HeartbeatTimeout time.Duration

	// ElectionTimeout is paired with HeartbeatTimeout per
	// hashicorp/raft config validation. Zero uses the stage-5
	// default (2 s).
	ElectionTimeout time.Duration

	// LeaderLeaseTimeout bounds the leader-lease validity window.
	// Must be <= HeartbeatTimeout per hashicorp/raft's validator.
	// Zero uses the stage-5 default (1 s).
	LeaderLeaseTimeout time.Duration

	// MaxAppendEntries caps how many log entries one AppendEntries
	// RPC carries. Zero uses the stage-5 default (256). Raising from
	// hashicorp/raft's 64 lets the leader catch slow followers up in
	// fewer RPCs.
	MaxAppendEntries int

	// LogStoreFsyncInterval controls raft-boltdb fsync cadence.
	//
	//   - 0 (default): NoSync=true on the BoltStore + a periodic
	//     Sync goroutine at defaultLogStoreFsyncInterval. A clean
	//     crash loses at most that much of acknowledged log entries;
	//     Raft recovers them from surviving quorum peers.
	//   - Positive duration: same shape, custom interval.
	//   - Negative (-1): NoSync=false — every append fsyncs (hashicorp's
	//     original behavior). Safer for single-node clusters where
	//     there is no quorum to recover from; roughly 5× slower per
	//     append on APFS.
	LogStoreFsyncInterval time.Duration
}

// Cluster is a Raft-replicated wrapper around an FSM. It exposes Apply
// methods that submit commands and wait for them to be committed.
type Cluster struct {
	cfg       Config
	fsm       *FSM
	gate      *ApplyGate
	transport *raft.NetworkTransport
	logStore  *raftboltdb.BoltStore
	stable    *raftboltdb.BoltStore
	snaps     *raft.FileSnapshotStore
	raft      *raft.Raft
	logger    *slog.Logger

	// syncStop signals the periodic BoltStore.Sync goroutine to
	// exit; nil when LogStoreFsyncInterval is negative (synchronous
	// fsync mode uses no goroutine).
	syncStop chan struct{}
	syncDone chan struct{}
}

// New brings up a Raft cluster with the given configuration and FSM.
// The data directory is created if absent. On bootstrap the local node
// starts as the only voter; followers are added by Cluster.AddVoter or
// arrive via the cluster's own gossip/discovery (Stage 5 uses static
// configs only).
func New(cfg Config, fsm *FSM) (*Cluster, error) {
	if cfg.NodeID == "" {
		return nil, errors.New("cluster: NodeID is required")
	}
	if cfg.BindAddr == "" {
		return nil, errors.New("cluster: BindAddr is required")
	}
	if cfg.DataDir == "" {
		return nil, errors.New("cluster: DataDir is required")
	}
	if cfg.ApplyTimeout == 0 {
		cfg.ApplyTimeout = defaultApplyTimeout
	}
	if cfg.HeartbeatTimeout == 0 {
		cfg.HeartbeatTimeout = defaultHeartbeatTimeout
	}
	if cfg.ElectionTimeout == 0 {
		cfg.ElectionTimeout = defaultElectionTimeout
	}
	if cfg.LeaderLeaseTimeout == 0 {
		cfg.LeaderLeaseTimeout = defaultLeaderLeaseTimeout
	}
	if cfg.MaxAppendEntries == 0 {
		cfg.MaxAppendEntries = defaultMaxAppendEntries
	}
	if cfg.LogStoreFsyncInterval == 0 {
		cfg.LogStoreFsyncInterval = defaultLogStoreFsyncInterval
	}

	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("cluster: mkdir %s: %w", cfg.DataDir, err)
	}

	addr, err := net.ResolveTCPAddr("tcp", cfg.BindAddr)
	if err != nil {
		return nil, fmt.Errorf("cluster: resolve %s: %w", cfg.BindAddr, err)
	}
	advertise := cfg.AdvertiseAddr
	if advertise == "" {
		advertise = cfg.BindAddr
	}
	advAddr, err := net.ResolveTCPAddr("tcp", advertise)
	if err != nil {
		return nil, fmt.Errorf("cluster: resolve advertise %s: %w", advertise, err)
	}
	var transport *raft.NetworkTransport
	switch {
	case cfg.StreamLayer != nil:
		transport = raft.NewNetworkTransportWithConfig(&raft.NetworkTransportConfig{
			Stream:  cfg.StreamLayer,
			MaxPool: 3,
			Timeout: defaultRaftTimeout,
			Logger:  nil,
		})
	case cfg.TLSConfig != nil:
		stream, err := newTLSStreamLayer(addr.String(), advAddr, cfg.TLSConfig)
		if err != nil {
			return nil, fmt.Errorf("cluster: tls transport: %w", err)
		}
		transport = raft.NewNetworkTransportWithConfig(&raft.NetworkTransportConfig{
			Stream:  stream,
			MaxPool: 3,
			Timeout: defaultRaftTimeout,
			Logger:  nil,
		})
	default:
		var err error
		transport, err = raft.NewTCPTransport(addr.String(), advAddr, 3, defaultRaftTimeout, os.Stderr)
		if err != nil {
			return nil, fmt.Errorf("cluster: tcp transport: %w", err)
		}
	}

	// Async log fsync is the default (see Config.LogStoreFsyncInterval
	// doc). Negative interval opts into the hashicorp default of
	// per-append synchronous fsync.
	logStoreNoSync := cfg.LogStoreFsyncInterval >= 0
	logStore, err := raftboltdb.New(raftboltdb.Options{
		Path:   filepath.Join(cfg.DataDir, "raft-log.db"),
		NoSync: logStoreNoSync,
	})
	if err != nil {
		_ = transport.Close()
		return nil, fmt.Errorf("cluster: log store: %w", err)
	}
	stable, err := raftboltdb.NewBoltStore(filepath.Join(cfg.DataDir, "raft-stable.db"))
	if err != nil {
		_ = transport.Close()
		_ = logStore.Close()
		return nil, fmt.Errorf("cluster: stable store: %w", err)
	}
	snaps, err := raft.NewFileSnapshotStore(cfg.DataDir, 2, os.Stderr)
	if err != nil {
		_ = transport.Close()
		_ = logStore.Close()
		_ = stable.Close()
		return nil, fmt.Errorf("cluster: snapshot store: %w", err)
	}

	rcfg := raft.DefaultConfig()
	rcfg.LocalID = raft.ServerID(cfg.NodeID)
	// Snapshots are no-ops in Stage 5 (FSM persists nothing through Raft);
	// keep the threshold high so the Raft log isn't trimmed prematurely.
	rcfg.SnapshotThreshold = 1 << 30
	rcfg.HeartbeatTimeout = cfg.HeartbeatTimeout
	rcfg.ElectionTimeout = cfg.ElectionTimeout
	rcfg.LeaderLeaseTimeout = cfg.LeaderLeaseTimeout
	rcfg.MaxAppendEntries = cfg.MaxAppendEntries

	gate := NewApplyGate(fsm)
	r, err := raft.NewRaft(rcfg, gate, logStore, stable, snaps, transport)
	if err != nil {
		_ = transport.Close()
		_ = logStore.Close()
		_ = stable.Close()
		return nil, fmt.Errorf("cluster: raft: %w", err)
	}

	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	c := &Cluster{
		cfg:       cfg,
		fsm:       fsm,
		gate:      gate,
		transport: transport,
		logStore:  logStore,
		stable:    stable,
		snaps:     snaps,
		raft:      r,
		logger:    logger,
	}
	if logStoreNoSync {
		c.syncStop = make(chan struct{})
		c.syncDone = make(chan struct{})
		go c.runPeriodicLogSync()
	}

	if cfg.Bootstrap {
		servers := make([]raft.Server, 0, len(cfg.Peers))
		seen := false
		for _, p := range cfg.Peers {
			servers = append(servers, raft.Server{
				ID:      raft.ServerID(p.ID),
				Address: raft.ServerAddress(p.Addr),
			})
			if p.ID == cfg.NodeID {
				seen = true
			}
		}
		if !seen {
			servers = append(servers, raft.Server{
				ID:      raft.ServerID(cfg.NodeID),
				Address: raft.ServerAddress(advertise),
			})
		}
		future := r.BootstrapCluster(raft.Configuration{Servers: servers})
		if err := future.Error(); err != nil && !errors.Is(err, raft.ErrCantBootstrap) {
			_ = c.Close()
			return nil, fmt.Errorf("cluster: bootstrap: %w", err)
		}
	}

	return c, nil
}

// IsLeader reports whether this node currently believes itself to be the
// Raft leader.
func (c *Cluster) IsLeader() bool {
	return c.raft.State() == raft.Leader
}

// NodeID returns this node's Raft ID — the value passed in at
// construction. Useful for status reporting so an operator can see
// which broker they're talking to alongside the leader's identity.
func (c *Cluster) NodeID() string { return c.cfg.NodeID }

// LeaderAddr returns the Raft address of the current cluster leader, or
// "" if no leader is known. Use LeaderWireAddr for the broker port.
func (c *Cluster) LeaderAddr() string {
	addr, _ := c.raft.LeaderWithID()
	return string(addr)
}

// LeaderID returns the ID of the current cluster leader, or "" if no
// leader is known.
func (c *Cluster) LeaderID() string {
	_, id := c.raft.LeaderWithID()
	return string(id)
}

// LeaderWireAddr returns the broker wire-protocol address of the current
// leader, looked up via the static peer configuration. Returns "" if the
// leader's wire address is unknown (config didn't list one) or no leader
// is currently known.
func (c *Cluster) LeaderWireAddr() string {
	leaderID := c.LeaderID()
	if leaderID == "" {
		return ""
	}
	for _, p := range c.cfg.Peers {
		if p.ID == leaderID {
			return p.WireAddr
		}
	}
	return ""
}

// WaitForLeader blocks until a leader is elected (any node, this one or a
// peer) or until ctx is cancelled.
func (c *Cluster) WaitForLeader(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		if c.LeaderAddr() != "" {
			return nil
		}
		if time.Now().After(deadline) {
			return errors.New("cluster: timed out waiting for leader")
		}
		<-tick.C
	}
}

// Apply submits a command for replication and waits for it to be
// committed across the cluster (Raft majority). Only valid on the leader
// — followers return raft.ErrNotLeader.
//
// ctx carries the requesting Principal (via auth.WithPrincipal) for
// audit-logging. The Principal does not flow into the Raft log itself
// — the audit fires on the leader where the request originates and is
// captured by the per-Cluster slog Logger; followers replay the command
// without re-emitting the audit line. Multi-tenancy and per-account
// quotas attach here in later wave-1 work.
func (c *Cluster) Apply(ctx context.Context, cmd []byte) (any, error) {
	p := auth.PrincipalFromContext(ctx)
	c.logger.Info("cluster apply",
		"node", c.cfg.NodeID,
		"subject", p.Subject,
		"account", p.Account,
		"source", p.Source,
		"bytes", len(cmd),
	)
	future := c.raft.Apply(cmd, c.cfg.ApplyTimeout)
	if err := future.Error(); err != nil {
		return nil, err
	}
	resp := future.Response()
	if err, ok := resp.(error); ok {
		return nil, err
	}
	return resp, nil
}

// AddVoter adds a peer to the cluster. Only the leader can call this.
func (c *Cluster) AddVoter(p Peer) error {
	future := c.raft.AddVoter(raft.ServerID(p.ID), raft.ServerAddress(p.Addr), 0, 0)
	return future.Error()
}

// RemoveVoter drops a peer from the cluster. Only the leader can call
// this. After removal the peer's Raft instance still owns its local
// state — the operator should Close it (or take down the process) to
// reclaim resources.
//
// The cluster needs a quorum AFTER removal: if the cluster has 3
// voters and one is unreachable, removing one of the two reachable
// voters drops the quorum to 1-of-2 and the cluster stalls. Operators
// are responsible for ordering: remove unreachable peers first, then
// reachable ones.
func (c *Cluster) RemoveVoter(id string) error {
	future := c.raft.RemoveServer(raft.ServerID(id), 0, 0)
	return future.Error()
}

// Members returns the current Raft configuration: every voter's ID
// and address as Raft sees it. Reads from local state so it works on
// any node, not just the leader.
func (c *Cluster) Members() []Peer {
	cfg := c.raft.GetConfiguration()
	if err := cfg.Error(); err != nil {
		return nil
	}
	servers := cfg.Configuration().Servers
	out := make([]Peer, 0, len(servers))
	for _, s := range servers {
		out = append(out, Peer{ID: string(s.ID), Addr: string(s.Address)})
	}
	return out
}

// Snapshot triggers a Raft snapshot now, regardless of the
// configured SnapshotThreshold. After the snapshot completes, log
// entries up to the snapshot index become eligible for truncation
// — useful in tests that need to force-create the "gap" Stage 9's
// catch-up path fills.
//
// In production this is rarely called directly; Raft's automatic
// snapshot scheduling handles it based on log size.
func (c *Cluster) Snapshot() error {
	return c.raft.Snapshot().Error()
}

// StartSync tells the ApplyGate to begin buffering Raft Apply calls.
// Callers running the stage-9 catch-up path invoke this before
// filling the local Store via SyncFromLeader, then invoke
// FinishSync to drain the buffered commands in commit order. See
// ApplyGate for the full lifecycle.
func (c *Cluster) StartSync() { c.gate.StartSync() }

// FinishSync drains buffered Apply calls into the FSM and returns
// the gate to pass-through. Idempotent when the gate is already
// pass-through. Returns the first error the inner FSM produced
// while draining.
func (c *Cluster) FinishSync() error { return c.gate.FinishSync() }

// runPeriodicLogSync calls BoltStore.Sync on cfg.LogStoreFsyncInterval
// until syncStop is closed. Only started when NoSync is on (the
// default). A final Sync runs before the goroutine returns so any
// writes that arrived after the last tick but before Close still
// make it to disk — barring an abrupt crash the window of
// potentially-lost acked writes stays bounded.
func (c *Cluster) runPeriodicLogSync() {
	defer close(c.syncDone)
	tick := time.NewTicker(c.cfg.LogStoreFsyncInterval)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			if err := c.logStore.Sync(); err != nil {
				c.logger.Warn("cluster: periodic log sync failed", "error", err)
			}
		case <-c.syncStop:
			if err := c.logStore.Sync(); err != nil {
				c.logger.Warn("cluster: final log sync failed", "error", err)
			}
			return
		}
	}
}

// Close shuts down Raft, the transport, and the bolt stores. After Close
// the Cluster cannot be reused.
func (c *Cluster) Close() error {
	var firstErr error
	// Stop the periodic log-sync goroutine first so its final Sync
	// runs before logStore.Close, and the goroutine isn't racing
	// Close on a half-closed BoltStore.
	if c.syncStop != nil {
		close(c.syncStop)
		<-c.syncDone
		c.syncStop = nil
	}
	if c.raft != nil {
		if err := c.raft.Shutdown().Error(); err != nil {
			firstErr = err
		}
	}
	if c.transport != nil {
		if err := c.transport.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if c.logStore != nil {
		if err := c.logStore.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if c.stable != nil {
		if err := c.stable.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
