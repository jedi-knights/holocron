package inspect_test

import (
	"context"
	"fmt"

	"github.com/jedi-knights/holocron/broker/internal/groups"
	"github.com/jedi-knights/holocron/broker/internal/inspect"
	"github.com/jedi-knights/holocron/broker/internal/metrics"
	"github.com/jedi-knights/holocron/broker/internal/server"
	"github.com/jedi-knights/holocron/proto"
)

// fakeSource is an in-memory inspect.Source. A fake rather than a mock:
// the handler tests assert on response bodies (state verification), not
// on which Source methods were called, so a fake keeps the arrange step
// readable and the assertions outcome-shaped.
type fakeSource struct {
	nodeID       string
	leader       bool
	wireListener bool

	topics    []proto.TopicConfig
	highWater map[proto.PartitionRef]int64
	records   map[proto.PartitionRef][]proto.Record

	groupSummaries []groups.GroupSummary
	groupDetails   map[string]groups.GroupDetails
	groupOffsets   map[string][]groups.OffsetEntry
	noGroupManager bool

	lag     []metrics.LagSample
	clients []server.ClientInfo

	subscribers int
	dropped     int64

	// readErr, when non-nil, is returned by Read. Lets a test drive
	// the 503-on-closed-broker path without closing a real broker.
	readErr error
}

func (f *fakeSource) NodeID() string     { return f.nodeID }
func (f *fakeSource) IsLeader() bool     { return f.leader }
func (f *fakeSource) WireListener() bool { return f.wireListener }

func (f *fakeSource) Topics() []proto.TopicConfig { return f.topics }

func (f *fakeSource) Topic(name string) (proto.TopicConfig, error) {
	for _, t := range f.topics {
		if t.Name == name {
			return t, nil
		}
	}
	return proto.TopicConfig{}, fmt.Errorf("topic %q: %w", name, inspect.ErrNotFound)
}

func (f *fakeSource) HighWater(_ context.Context, p proto.PartitionRef) (int64, error) {
	hw, ok := f.highWater[p]
	if !ok {
		return 0, fmt.Errorf("partition %v: %w", p, inspect.ErrNotFound)
	}
	return hw, nil
}

func (f *fakeSource) Read(_ context.Context, p proto.PartitionRef, from int64, maxRecords int) ([]proto.Record, error) {
	if f.readErr != nil {
		return nil, f.readErr
	}
	all := f.records[p]
	out := make([]proto.Record, 0, maxRecords)
	for _, r := range all {
		if r.Offset < from {
			continue
		}
		if len(out) == maxRecords {
			break
		}
		out = append(out, r)
	}
	return out, nil
}

func (f *fakeSource) HasGroupManager() bool { return !f.noGroupManager }

func (f *fakeSource) Groups() []groups.GroupSummary { return f.groupSummaries }

func (f *fakeSource) DescribeGroup(name string) (groups.GroupDetails, error) {
	d, ok := f.groupDetails[name]
	if !ok {
		return groups.GroupDetails{}, fmt.Errorf("group %q: %w", name, inspect.ErrNotFound)
	}
	return d, nil
}

func (f *fakeSource) GroupOffsets(name string) []groups.OffsetEntry { return f.groupOffsets[name] }

func (f *fakeSource) Lag(_ context.Context) []metrics.LagSample { return f.lag }

func (f *fakeSource) Clients() []server.ClientInfo { return f.clients }

func (f *fakeSource) EventSubscribers() int { return f.subscribers }
func (f *fakeSource) EventsDropped() int64  { return f.dropped }

// compile-time check that the fake satisfies the real contract.
var _ inspect.Source = (*fakeSource)(nil)
