// Package inspect serves Holocron's read-only JSON inspection API.
//
// The package exists so the HTTP surface can be developed and tested
// without standing up a broker: handlers read through the Source
// interface, and the only code that touches broker internals is a
// small adapter in broker/embed (admin_http.go).
//
// Everything here is read-only by construction. Routes are registered
// with an explicit GET method pattern, so a mutating verb is refused
// by the router rather than by a handler-level check a future route
// could forget. That property is what makes "read-only" structural
// instead of a promise in the docs — do not add a non-GET route.
//
// The API runs no user-supplied code and touches neither the append
// path, the index, nor pub/sub fan-out, so it does not weaken the
// broker-stays-dumb rule in docs/architecture.md. The segment-manifest
// surface (bytes on disk, segment counts) is deliberately excluded:
// reading it takes the partition write lock and fsyncs every segment,
// which a 1 Hz dashboard poll would turn into a publish-blocking
// fsync storm.
package inspect

import (
	"context"
	"errors"

	"github.com/jedi-knights/holocron/broker/internal/groups"
	"github.com/jedi-knights/holocron/broker/internal/metrics"
	"github.com/jedi-knights/holocron/broker/internal/server"
	"github.com/jedi-knights/holocron/proto"
)

// Sentinel errors a Source reports. Implementations must return these
// (wrapped is fine — the handler uses errors.Is) rather than the
// underlying package's own sentinel, so the handler maps outcomes to
// status codes without importing every provider's error vocabulary.
var (
	// ErrNotFound means the named resource does not exist. Mapped to 404.
	ErrNotFound = errors.New("inspect: not found")
	// ErrUnavailable means the broker cannot serve the read right now
	// — it is closed, or a required subsystem is absent. Mapped to 503.
	ErrUnavailable = errors.New("inspect: unavailable")
)

// NodeSource reports process-level facts used by /health and /overview.
type NodeSource interface {
	// NodeID is the broker's Raft node ID, empty when not clustered.
	NodeID() string
	// IsLeader reports whether this broker accepts writes. Always true
	// for a non-clustered broker.
	IsLeader() bool
	// WireListener reports whether the binary wire listener is running.
	// False for an embedded broker that never called Listen, which is
	// why /clients can legitimately be empty rather than missing.
	WireListener() bool
	// EventSubscribers is the current /events SSE subscriber count.
	EventSubscribers() int
	// EventsDropped is the cumulative count of events the bus dropped
	// because a subscriber's buffer was full. Non-zero means the UI
	// has missed invalidation hints.
	EventsDropped() int64
}

// TopicSource reads topic metadata and records.
type TopicSource interface {
	// Topics returns every topic in the registry, unfiltered. The
	// handler applies account visibility; a Source must not.
	Topics() []proto.TopicConfig
	// Topic returns one topic's config, or ErrNotFound.
	Topic(name string) (proto.TopicConfig, error)
	// HighWater returns the next offset to be written to p.
	HighWater(ctx context.Context, p proto.PartitionRef) (int64, error)
	// Read returns up to maxRecords records from p starting at
	// fromOffset. It must not commit an offset or join a group —
	// inspection never mutates consumer state.
	Read(ctx context.Context, p proto.PartitionRef, fromOffset int64, maxRecords int) ([]proto.Record, error)
}

// GroupSource reads consumer-group state.
type GroupSource interface {
	// HasGroupManager reports whether group tracking is wired at all.
	// A broker without one has no groups, which is an empty list
	// rather than an error — mirroring the wire handleListGroups.
	HasGroupManager() bool
	Groups() []groups.GroupSummary
	// DescribeGroup returns per-member assignments, or ErrNotFound.
	DescribeGroup(name string) (groups.GroupDetails, error)
	GroupOffsets(name string) []groups.OffsetEntry
	// Lag returns one sample per (group, topic, partition) with a
	// committed offset.
	Lag(ctx context.Context) []metrics.LagSample
}

// ClientSource reads the per-connection registry.
type ClientSource interface {
	// Clients returns a point-in-time snapshot of wire connections.
	// The snapshot is not internally consistent: counters are read
	// per-connection off the registry lock, so two connections'
	// numbers may be from microseconds apart. That is the correct
	// trade for not holding a broker-wide lock across the walk.
	Clients() []server.ClientInfo
}

// Source is the complete read-only view of broker state the API serves.
//
// It is deliberately wide — it is a Facade over every read surface the
// dashboard needs, not a narrow collaborator interface. It is composed
// from focused interfaces so a caller that only needs topics can depend
// on TopicSource alone.
type Source interface {
	NodeSource
	TopicSource
	GroupSource
	ClientSource
}
