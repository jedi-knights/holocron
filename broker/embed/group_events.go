package embed

import (
	"time"

	"github.com/jedi-knights/holocron/broker/internal/events"
	"github.com/jedi-knights/holocron/broker/internal/groups"
)

// publishRebalance adapts a groups.RebalanceObserver onto the event bus.
// The groups package deals in plain values and knows nothing about
// events; this is the one place the two meet.
//
// The event carries no Account. Consumer groups are not account-scoped
// anywhere in the broker, so there is no owner to stamp — inventing one
// would be a claim the data model does not support, and stamping
// nothing keeps group rebalances out of an account-scoped subscriber's
// stream rather than leaking every tenant's group names to every
// tenant. Group-level tenancy is a prerequisite for showing these to a
// tenant at all.
func publishRebalance(bus *events.Bus) groups.RebalanceObserver {
	return func(group string, generation int32, memberCount int) {
		bus.Publish(events.Event{
			Kind:      events.KindGroupRebalanced,
			Timestamp: time.Now().UTC(),
			Rebalance: &events.GroupRebalance{
				Group:       group,
				Generation:  generation,
				MemberCount: memberCount,
			},
		})
	}
}
