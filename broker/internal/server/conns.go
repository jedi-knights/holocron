package server

import (
	"net"
	"sync/atomic"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/auth"
	"github.com/jedi-knights/holocron/proto"
)

// Connection roles. A Holocron connection has no intrinsic role — the
// wire protocol lets any connection both produce and fetch — so the
// role is inferred from which opcodes it has actually sent. Callers
// that disagree with the inference get the raw counters alongside it.
const (
	RoleIdle     = "idle"
	RoleProducer = "producer"
	RoleConsumer = "consumer"
	RoleMixed    = "mixed"
)

// connState is the server's per-connection bookkeeping.
//
// Lock discipline, because this sits beside the publish hot path:
//
//   - The immutable fields (id, remoteAddr, connectedAt) are set at
//     accept and never written again, so readers need no
//     synchronization for them.
//   - The identity fields are written exactly once, in serveConn,
//     after handshake returns and before the read loop starts. The
//     write is published by handshook.Store(true) and every reader
//     gates on handshook.Load(); that release/acquire pair is the only
//     ordering they need. A per-conn mutex was considered and rejected:
//     it adds a lock to a struct whose mutable strings are written once,
//     and the atomic flag states that invariant more clearly.
//   - The counters are per-connection atomics. No shared cache line
//     across connections and no map lookup on any request path —
//     serveConn holds the *connState as a local, exactly as it already
//     held connID.
//
// Server.mu still guards only the conns map itself, and is taken twice
// per connection lifetime (insert at accept, delete at close) — never
// per request and never per record.
type connState struct {
	// Immutable after accept.
	id          uint64
	remoteAddr  string
	connectedAt time.Time

	// Written once after handshake, published by handshook.
	clientID   string
	subject    string
	account    string
	authSource string
	handshook  atomic.Bool

	lastActivityUnixNano atomic.Int64

	produceOps atomic.Uint64
	fetchOps   atomic.Uint64
	commitOps  atomic.Uint64
	groupOps   atomic.Uint64
	otherOps   atomic.Uint64
}

func newConnState(id uint64, conn net.Conn) *connState {
	now := time.Now().UTC()
	cs := &connState{
		id:          id,
		remoteAddr:  conn.RemoteAddr().String(),
		connectedAt: now,
	}
	cs.lastActivityUnixNano.Store(now.UnixNano())
	return cs
}

// identify records who the handshake resolved to. Called once, before
// the read loop starts; the Store is what makes the fields visible to
// snapshot readers.
func (c *connState) identify(p auth.Principal, clientID string) {
	c.clientID = clientID
	c.subject = p.Subject
	c.account = p.Account
	c.authSource = p.Source
	c.handshook.Store(true)
}

// touch records one request against this connection.
//
// This is the whole per-request cost of the registry: two relaxed
// atomic adds on a cache line owned by this connection's goroutine. It
// runs in serveConn's read loop, classified from the opcode before
// dispatch, so it never enters handleProduce/handleProduceBatch — an
// OpProduceBatch carrying 10,000 records costs one counter bump, not
// 10,000, because the counter is per frame and the batch opcode is the
// hot shape.
func (c *connState) touch(op proto.OpCode) {
	c.lastActivityUnixNano.Store(time.Now().UnixNano())
	switch op {
	case proto.OpProduce, proto.OpProduceBatch:
		c.produceOps.Add(1)
	case proto.OpFetch:
		c.fetchOps.Add(1)
	case proto.OpCommit:
		c.commitOps.Add(1)
	case proto.OpJoinGroup, proto.OpHeartbeat, proto.OpLeaveGroup, proto.OpSync:
		c.groupOps.Add(1)
	default:
		c.otherOps.Add(1)
	}
}

// ClientInfo is a point-in-time view of one connection, shaped for an
// operator-facing listing.
//
// ClientID is client-asserted and unverified — render it as a label,
// never as identity, and never key anything on it. Subject is the
// trustworthy identity.
type ClientInfo struct {
	ConnID         uint64    `json:"conn_id"`
	ClientID       string    `json:"client_id,omitempty"`
	RemoteAddr     string    `json:"remote_addr"`
	Subject        string    `json:"subject,omitempty"`
	Account        string    `json:"account,omitempty"`
	AuthSource     string    `json:"auth_source,omitempty"`
	ConnectedAt    time.Time `json:"connected_at"`
	LastActivityAt time.Time `json:"last_activity_at"`

	ProduceRequests uint64 `json:"produce_requests"`
	FetchRequests   uint64 `json:"fetch_requests"`
	CommitRequests  uint64 `json:"commit_requests"`
	GroupRequests   uint64 `json:"group_requests"`
	OtherRequests   uint64 `json:"other_requests"`

	// Role is derived from the counters above, not stored. See the
	// Role* constants.
	Role string `json:"role"`
}

// snapshot reads the connection's counters. Called with Server.mu
// already released, so the atomics are read off the lock.
func (c *connState) snapshot() ClientInfo {
	info := ClientInfo{
		ConnID:          c.id,
		RemoteAddr:      c.remoteAddr,
		ConnectedAt:     c.connectedAt,
		LastActivityAt:  time.Unix(0, c.lastActivityUnixNano.Load()).UTC(),
		ProduceRequests: c.produceOps.Load(),
		FetchRequests:   c.fetchOps.Load(),
		CommitRequests:  c.commitOps.Load(),
		GroupRequests:   c.groupOps.Load(),
		OtherRequests:   c.otherOps.Load(),
	}
	// A connection caught mid-handshake reports zero-valued identity
	// rather than a torn read of fields still being written.
	if c.handshook.Load() {
		info.ClientID = c.clientID
		info.Subject = c.subject
		info.Account = c.account
		info.AuthSource = c.authSource
	}
	info.Role = deriveRole(info.ProduceRequests, info.FetchRequests)
	return info
}

// deriveRole classifies a connection by what it has done. Kept separate
// from snapshot so the inference is testable on its own and so callers
// can reimplement it from the raw counters without a broker change.
func deriveRole(produces, fetches uint64) string {
	switch {
	case produces > 0 && fetches > 0:
		return RoleMixed
	case produces > 0:
		return RoleProducer
	case fetches > 0:
		return RoleConsumer
	default:
		return RoleIdle
	}
}

// ClientSnapshot lists the connections currently served by this server.
//
// The result is point-in-time-inconsistent by construction: it takes
// Server.mu once to copy the *connState pointers, releases it, and only
// then reads each connection's atomics. Connections may therefore
// advance their counters, or close outright, while the slice is being
// built. That is the right trade for an inspection surface — holding
// the lock across every atomic read would put an operator's polling on
// the same lock as the accept path.
//
// Returns wire-protocol connections only. MQTT and MQTT-over-WebSocket
// sessions terminate in broker/internal/mqtt and are not registered
// here; they are reachable separately through the session store.
func (s *Server) ClientSnapshot() []ClientInfo {
	s.mu.Lock()
	states := make([]*connState, 0, len(s.conns))
	for _, cs := range s.conns {
		states = append(states, cs)
	}
	s.mu.Unlock()

	out := make([]ClientInfo, 0, len(states))
	for _, cs := range states {
		out = append(out, cs.snapshot())
	}
	return out
}
